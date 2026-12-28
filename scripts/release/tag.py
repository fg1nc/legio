"""Tag the version ready on origin/main, then open the pull request of the next development version."""
import argparse
import json
import os
import re
import subprocess
import sys
import tempfile
from pathlib import Path

from versions import PARTS, VERSION, current_version, format_version, plan, with_version

# The checks the merge queue requires. They ran on this very commit before it reached main, where `build`
# only compiled: release.yml runs the tests before it publishes.
CHECKS = ("build", "modularity-review")

# The last version published before this repository, which has no tag for it.
BASELINE = (1, 6, 0)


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
    return heads["refs/heads/main"], max(versions, default=BASELINE)


def check_ready(revision, release):
    current = current_version(content(revision, "gradle.properties"))
    if current != release:
        raise ValueError(f"origin/main is at {current}: merge the pull request that sets version={release} first")
    # Same section as the one release.yml publishes.
    section = re.search(rf"(?ms)^## {re.escape(release)}\r?$(.*?)(?=^## |\Z)", content(revision, "CHANGELOG.md"))
    if not section or not section[1].strip():
        raise ValueError(f"CHANGELOG.md has no notes under '## {release}'")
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
    parser.add_argument("part", choices=PARTS, help="increment from the highest stable tag on origin")
    parser.add_argument("--next", choices=PARTS, help="SNAPSHOT increment (default: same as release)")
    parser.add_argument("--dry-run", action="store_true", help="check and preview without tag, push or pull request")
    args = parser.parse_args()
    revision, previous = remote_state()
    release, development = plan(previous, args.part, args.next)
    print(f"origin/main {revision[:10]}: v{format_version(previous)} -> v{release} -> {development}", flush=True)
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
