"""Recovery of a failed tag push: finds the tag to publish again, and changes nothing."""
import json
import os
import re
import subprocess
import sys
from pathlib import Path

REPO = "fg1nc/legio"


def api(path):
    return json.loads(subprocess.check_output(["gh", "api", path], timeout=30))


def require(condition, message):
    if not condition:
        raise ValueError(message)


def recovery(run_id, actor):
    """Select the original tag, never an arbitrary ref or a replacement for a moved tag."""
    require(re.fullmatch(r"[1-9][0-9]*", run_id), "Expected a numeric release run ID")
    repo = f"repos/{REPO}"
    run = api(f"{repo}/actions/runs/{run_id}")
    require(run["path"] == ".github/workflows/release.yml" and run["event"] == "push"
            and run["repository"]["full_name"] == REPO and run["head_repository"]["full_name"] == REPO
            and run["status"] == "completed" and run["conclusion"] == "failure",
            "Expected a failed Release push in this repository")
    tag, sha = run["head_branch"], run["head_sha"]
    # A final vX.Y.Z or a release candidate vX.Y.Z-RCn, as release.yml accepts them.
    require(re.fullmatch(r"v(?:0|[1-9][0-9]*)(?:\.(?:0|[1-9][0-9]*)){2}(?:-RC[1-9][0-9]*)?", tag),
            "Not a release tag")
    require(re.fullmatch(r"[0-9a-f]{40}", sha), "Invalid release SHA")
    for user in {actor, run["actor"]["login"]}:
        require(api(f"{repo}/collaborators/{user}/permission")["permission"] == "admin",
                "Both the original actor and recovery operator must be administrators")
    require(api(f"{repo}/commits/refs/tags/{tag}")["sha"] == sha, "Release tag no longer matches the original push")
    require(api(f"{repo}/compare/{sha}...main")["merge_base_commit"]["sha"] == sha,
            "Release commit is not on main")
    jobs = api(f"{repo}/actions/runs/{run_id}/attempts/{run['run_attempt']}/jobs")["jobs"]
    (verify,) = (job for job in jobs if job["name"] == "verify")
    (publish,) = (job for job in jobs if job["name"] == "publish")
    require(all(j["head_sha"] == sha and j["run_id"] == int(run_id)
                and j["run_attempt"] == run["run_attempt"] for j in (verify, publish)),
            "Mismatched jobs for release recovery")
    if publish["conclusion"] == "skipped" and verify["conclusion"] in ("success", "failure"):
        # Nothing was published. Native programs and packages are always built again; the tests and
        # simulations only when they had failed.
        return tag, sha, verify["conclusion"] == "success"
    require(verify["conclusion"] == "success" and publish["conclusion"] == "failure"
            and any(step["name"] == "Check release authorization"
                    and step["conclusion"] == "failure" for step in publish["steps"]),
            "Only recover before publication. Inspect any partially published release manually")
    return tag, sha, True


def main():
    require(os.environ["GITHUB_REPOSITORY"] == REPO, "Unexpected workflow repository")
    require(os.environ["GITHUB_EVENT_NAME"] == "workflow_dispatch"
            and os.environ["GITHUB_REF"] == "refs/heads/main", "Run recovery from main")
    run_id = os.environ["RECOVERY_RUN"]
    tag, sha, verified = recovery(run_id, os.environ["GITHUB_ACTOR"])
    print(f"Recovering {tag} at {sha} from run {run_id}, previously verified: {verified}")
    with Path(os.environ["GITHUB_OUTPUT"]).open("a") as out:
        print(f"version={tag[1:]}", f"revision={sha}", f"tag={tag}", sep="\n", file=out)
        if verified:
            print(f"verified_run={run_id}", file=out)


if __name__ == "__main__":
    try:
        main()
    except (ValueError, KeyError, TypeError, subprocess.SubprocessError) as error:
        sys.exit(f"Release recovery failed: {error}")
