"""Tag the version ready on origin/main, then open the pull request of the next development version.

With no published version tag, "./release minor" starts at 0.9.0 and prepares 0.9.1-SNAPSHOT.
Before running it, merge the preparation pull request: version in gradle.properties, its section
'## <version>' in CHANGELOG.md, appVersion in charts/legio/Chart.yaml and info.version in
clients/openapi.yaml. A release candidate (--rc) is prepared the same way with X.Y.Z-RCn, and tagged
vX.Y.Z-RCn; main then goes back to X.Y.Z-SNAPSHOT, and the final renames '## X.Y.Z-RCn' to '## X.Y.Z'.
"""
import argparse
import json
import os
import re
import subprocess
import sys
import tempfile
from pathlib import Path

from versions import CANDIDATE, PARTS, VERSION, current_version, format_version, plan, with_version

# The checks the merge queue requires. They ran on this very commit before it reached main, where `build`
# only compiled: release.yml runs the tests before it publishes.
CHECKS = ("build", "modularity-review")


def git(*args, **options):
    return subprocess.check_output(["git", *args], text=True, **options).strip()


def gh(*args):
    return subprocess.check_output(["gh", *args], text=True).strip()


def content(revision, path):
    return subprocess.check_output(["git", "show", f"{revision}:{path}"]).decode("utf-8")


def remote_state():
    refs = git("ls-remote", "--refs", "origin", "refs/heads/main", "refs/tags/v*")
    heads = {ref: sha for sha, ref in (line.split() for line in refs.splitlines())}
    if "refs/heads/main" not in heads:
        raise ValueError("Missing origin/main")
    versions = [
        tuple(map(int, match.groups()))
        for ref in heads
        if (match := re.fullmatch("refs/tags/v" + VERSION, ref))
    ]
    # Release candidates already tagged, per version: {(1, 7, 0): {1, 2}}.
    candidates = {}
    for ref in heads:
        if match := re.fullmatch("refs/tags/v" + VERSION + CANDIDATE, ref):
            *version, number = map(int, match.groups())
            candidates.setdefault(tuple(version), set()).add(number)
    return heads["refs/heads/main"], max(versions, default=None), candidates


def published_version(text, pattern, path):
    match = re.search(pattern, text)
    if not match:
        raise ValueError(f"No version found in {path}")
    return match[1]


def check_ready(revision, release):
    current = current_version(content(revision, "gradle.properties"))
    if current != release:
        raise ValueError(f"origin/main is at {current}: merge the pull request that sets version={release} first")
    # Same section as the one release.yml publishes.
    section = re.search(rf"(?ms)^## {re.escape(release)}\r?$(.*?)(?=^## |\Z)", content(revision, "CHANGELOG.md"))
    if not section or not section[1].strip():
        raise ValueError(f"CHANGELOG.md has no notes under '## {release}'")
    # The chart's own version is set by helm package in release.yml.
    for path, pattern in (
        ("charts/legio/Chart.yaml", r'(?m)^appVersion:[ \t]*"?([^"\s]+)"?[ \t]*\r?$'),
        ("clients/openapi.yaml", r'(?m)^info:[ \t]*\r?\n(?:[ \t]+.*\r?\n)*?[ \t]+version:[ \t]*"?([^"\s]+)"?[ \t]*\r?$'),
    ):
        found = published_version(content(revision, path), pattern, path)
        if found != release:
            raise ValueError(f"{path} is at {found}: the preparation must set {release}")
    endpoint = f"repos/{{owner}}/{{repo}}/commits/{revision}/check-runs?per_page=100"
    runs = json.loads(gh("api", endpoint))["check_runs"]
    for name in CHECKS:
        results = {run["conclusion"] for run in runs if run["name"] == name}
        # A run of main can still be pending, or cancelled by the next merge.
        if "success" not in results or results & {"failure", "timed_out"}:
            raise ValueError(f"The check '{name}' is not green on {revision[:10]}")


def commit_version(parent, version, message):
    """Commit the version on top of parent without a branch, an index or a working file of the user."""
    properties = with_version(content(parent, "gradle.properties"), version).encode("utf-8")
    blob = subprocess.check_output(["git", "hash-object", "-w", "--stdin"], input=properties).decode().strip()
    with tempfile.TemporaryDirectory() as directory:
        env = {**os.environ, "GIT_INDEX_FILE": str(Path(directory) / "index")}
        git("read-tree", parent, env=env)
        # --cacheinfo takes a path from the root of the repository.
        git("update-index", "--cacheinfo", f"100644,{blob},gradle.properties", env=env)
        tree = git("write-tree", env=env)
    return git("commit-tree", tree, "-p", parent, "-m", message)


def publish(revision, release, development):
    tag = "v" + release
    ref = "refs/tags/" + tag
    branch = "release/prepare-" + development
    if git("tag", "--list", tag):
        raise ValueError(f"Local tag {tag} already exists")
    head = commit_version(revision, development, f"Prepare {development}")
    git("tag", "-a", tag, revision, "-m", f"Legio {release}")
    tag_id = git("rev-parse", ref)
    try:
        # An empty lease: the branch must not exist yet.
        git(
            "push", "--atomic", "--no-follow-tags", f"--force-with-lease=refs/heads/{branch}:",
            "origin", ref, f"{head}:refs/heads/{branch}",
        )
    except subprocess.CalledProcessError:
        # Delete only the local tag we just created, never an existing or remote tag.
        git("update-ref", "-d", ref, tag_id)
        raise
    print(f"Pushed {tag}: the release is running.", flush=True)
    body = f"Passer `main` à la version de développement `{development}` après `{tag}`.\n\n" \
        "Seule la ligne `version` de `gradle.properties` change."
    title = f"Après {tag} — Préparer {development}"
    try:
        print(gh("pr", "create", "--base", "main", "--head", branch, "--title", title, "--body", body))
    except (OSError, subprocess.CalledProcessError):
        raise ValueError(
            f"{tag} is published, do not run this command again. "
            f"Only the pull request is missing: open it from the branch {branch}."
        ) from None


def main():
    parser = argparse.ArgumentParser(prog="./release", description=__doc__)
    parser.add_argument("part", choices=PARTS, help="increment from the highest release tag on origin, or minor to start at 0.9.0")
    parser.add_argument("--next", choices=PARTS, help="SNAPSHOT increment (default: same as release)")
    parser.add_argument(
        "--rc", action="store_true",
        help="tag the next release candidate X.Y.Z-RCn of that increment; main goes back to X.Y.Z-SNAPSHOT",
    )
    parser.add_argument("--dry-run", action="store_true", help="check and preview without tag, push or pull request")
    args = parser.parse_args()
    if args.rc and args.next:
        parser.error("--next does not apply to a release candidate: main goes back to the SNAPSHOT of its final")
    revision, previous, candidates = remote_state()
    number = None
    if args.rc:
        target = plan(previous, args.part, None)[0]
        number = max(candidates.get(tuple(map(int, target.split("."))), {0})) + 1
    release, development = plan(previous, args.part, args.next, number)
    start = f"v{format_version(previous)} -> " if previous else ""
    print(f"origin/main {revision[:10]}: {start}v{release} -> {development}", flush=True)
    git("fetch", "--quiet", "--no-tags", "origin", revision)
    check_ready(revision, release)
    if not args.dry_run:
        publish(revision, release, development)


if __name__ == "__main__":
    try:
        main()
    except (ValueError, FileNotFoundError) as error:
        sys.exit(str(error))
    except subprocess.CalledProcessError as error:
        sys.exit(error.returncode)
