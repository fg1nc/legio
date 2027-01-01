"""Find the green night of main (nightly.yml) that lets a tag skip its tests and simulations."""
import json
import os
import subprocess
from pathlib import Path

from versions import with_version


def git(*args):
    return subprocess.check_output(["git", *args])


def content(revision):
    # Compare filenames, modes and blob IDs of the whole tree. Only the version may differ.
    entries = {}
    for entry in git("ls-tree", "-r", "-z", revision).split(b"\0"):
        if entry:
            metadata, path = entry.split(b"\t", 1)
            entries[path] = metadata
    if not entries.pop(b"gradle.properties").startswith(b"100644 blob "):
        raise ValueError("Unexpected gradle.properties mode")
    raw = git("show", f"{revision}:gradle.properties").decode("utf-8")
    return entries, with_version(raw, "0.0.0")


def api(endpoint):
    command = ["gh", "api", endpoint]
    try:
        data = subprocess.check_output(command, timeout=15)
    except subprocess.SubprocessError:
        # A transient GitHub error should not cost an entire simulation campaign.
        data = subprocess.check_output(command, timeout=15)
    return json.loads(data)


EVIDENCE = {
    "full build": "Run ./gradlew build -x simTest",
    "upgrade": "Run upgrade checks",
    **{f"simulation ({series}-{part})": "Run simulations"
       for series in ("fixed", "new") for part in range(1, 9)},
}


def successful_job(jobs, run, name, step):
    (job,) = (job for job in jobs if job["name"] == name)
    return (
        job["run_id"] == run["id"]
        and job["head_sha"] == run["head_sha"]
        and job["conclusion"] == "success"
        and any(s["name"] == step and s["conclusion"] == "success" for s in job["steps"])
    )


def qualification(repo, head):
    if git("rev-parse", "HEAD").decode().strip() != head:
        raise ValueError("Checkout does not match the event")
    expected = content(head)
    # The tagged commit may only change the version. Follow version-only commits back to the
    # one a night tested.
    for sha in git("rev-list", "--first-parent", head).decode().splitlines():
        if sha != head and content(sha) != expected:
            break
        runs = api(
            f"repos/{repo}/actions/workflows/nightly.yml/runs"
            f"?branch=main&head_sha={sha}&per_page=20"
        )["workflow_runs"]
        for run in runs:  # The latest first.
            # All its jobs, each in its latest attempt: a night can turn green on a partial re-run.
            jobs = api(f"repos/{repo}/actions/runs/{run['id']}/jobs?filter=latest&per_page=100")["jobs"]
            if not any(job["name"] == "full build" and job["conclusion"] != "skipped" for job in jobs):
                continue  # Simulations on demand, not a night.
            if (
                run["repository"]["full_name"] == repo
                and run["head_repository"]["full_name"] == repo
                and run["path"] == ".github/workflows/nightly.yml"
                and run["event"] in ("workflow_dispatch", "schedule")
                and run["head_branch"] == "main"
                and run["head_sha"] == sha
                and run["status"] == "completed"
                and run["conclusion"] == "success"
                and type(run["id"]) is int
                and all(successful_job(jobs, run, name, step) for name, step in EVIDENCE.items())
            ):
                return run["id"], sha
            return None  # Never look past an unsuccessful or pending night.
    return None


def main():
    repo = os.environ["GITHUB_REPOSITORY"]
    try:
        result = qualification(repo, os.environ["GITHUB_SHA"])
    except (OSError, subprocess.SubprocessError, ValueError, KeyError, TypeError) as error:
        print(f"::warning::Cannot confirm a green night ({type(error).__name__}). Keeping full checks.")
        result = None
    if result:
        run, sha = result
        url = f"https://github.com/{repo}/actions/runs/{run}"
        message = (
            f"Reusing [night #{run}]({url}) of `{sha}` "
            "(successful build, upgrade checks and simulations, identical sources)."
        )
        with Path(os.environ["GITHUB_OUTPUT"]).open("a") as out:
            print(f"run={run}", file=out)
    else:
        message = "No green night on these sources. Running full checks including upgrades and simulations."
    print(message)
    with Path(os.environ["GITHUB_STEP_SUMMARY"]).open("a") as summary:
        print(message, file=summary)


if __name__ == "__main__":
    main()
